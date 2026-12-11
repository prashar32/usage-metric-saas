"""Command line entry point: ``usage-meter <command>``.

stdout carries only command results (ids, keys), so they can be captured in
scripts. Logs, notes and errors go to stderr.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path

import asyncpg
import uvicorn

from usage_meter import admin
from usage_meter.config import get_settings
from usage_meter.db import connect_owner
from usage_meter.log import configure_logging
from usage_meter.migrate import MigrationError, migrate_database
from usage_meter.seed import SeedOptions
from usage_meter.seed import seed as run_seed
from usage_meter.verify import format_mismatch, verify_rollup
from usage_meter.worker.main import run_worker

log = logging.getLogger("usage_meter.cli")


def serve() -> int:
    settings = get_settings()
    configure_logging(settings.log_level)
    log.info(
        "starting api on %s:%d: %d workers x pool max %d = up to %d database connections",
        settings.api_host,
        settings.api_port,
        settings.api_workers,
        settings.db_pool_max,
        settings.max_api_connections,
    )
    uvicorn.run(
        "usage_meter.api.app:app",
        host=settings.api_host,
        port=settings.api_port,
        workers=settings.api_workers,
        log_level=settings.log_level,
    )
    return 0


def migrate() -> int:
    settings = get_settings()
    configure_logging(settings.log_level)
    try:
        applied = asyncio.run(migrate_database(settings))
    except MigrationError as exc:
        log.error("migration failed: %s", exc)
        return 1
    log.info("migrate finished: %d migration(s) applied", len(applied))
    return 0


def worker() -> int:
    settings = get_settings()
    configure_logging(settings.log_level)

    async def run() -> None:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for signum in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(signum, stop.set)
        log.info(
            "worker starting: batch size %d, idle sleep %.2f s",
            settings.worker_batch_size,
            settings.worker_idle_sleep,
        )
        await run_worker(settings, stop)

    asyncio.run(run())
    return 0


def verify(tenant_id: int | None, start: datetime | None, end: datetime | None) -> int:
    result = _run_as_owner(
        lambda conn: verify_rollup(conn, tenant_id=tenant_id, start=start, end=end)
    )
    for mismatch in result.mismatches:
        print(format_mismatch(mismatch))
    hidden = result.mismatch_count - len(result.mismatches)
    print(
        f"verify-rollup: checked {result.checked} buckets, "
        f"{result.mismatch_count} mismatch(es)" + (f" ({hidden} not shown)" if hidden else ""),
        file=sys.stderr,
    )
    return 0 if result.ok else 1


def seed(options: SeedOptions) -> int:
    settings = get_settings()
    configure_logging(settings.log_level)
    asyncio.run(run_seed(settings, options))
    return 0


def _hour(value: str) -> datetime:
    """argparse type: a timezone-aware ISO 8601 time on a whole UTC hour."""
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"not an ISO 8601 time: {value!r}") from exc
    if parsed.tzinfo is None:
        raise argparse.ArgumentTypeError(f"needs a timezone offset, e.g. {value}Z")
    utc = parsed.astimezone(UTC)
    if utc.minute or utc.second or utc.microsecond:
        raise argparse.ArgumentTypeError(f"must be on a whole UTC hour: {value!r}")
    return utc


def _run_as_owner[T](action: Callable[[asyncpg.Connection[asyncpg.Record]], Awaitable[T]]) -> T:
    """Run one admin action on a meter_owner connection."""
    settings = get_settings()
    configure_logging(settings.log_level)

    async def run() -> T:
        conn = await connect_owner(settings)
        try:
            return await action(conn)
        finally:
            await conn.close()

    return asyncio.run(run())


def create_tenant(name: str) -> int:
    tenant_id = _run_as_owner(lambda conn: admin.create_tenant(conn, name))
    print(tenant_id)
    return 0


def create_key(tenant_id: int, scopes: str) -> int:
    scope_list = admin.parse_scopes(scopes)
    token = _run_as_owner(lambda conn: admin.create_key(conn, tenant_id, scope_list))
    print(token)
    print(
        f"API key for tenant {tenant_id} with scopes {','.join(scope_list)}. "
        "Store it now: it cannot be shown again.",
        file=sys.stderr,
    )
    return 0


def revoke_key(key_id: str) -> int:
    newly_revoked = _run_as_owner(lambda conn: admin.revoke_key(conn, key_id))
    if newly_revoked:
        print(
            f"revoked {key_id}. Running API processes may accept it for up to 60 s "
            "(their key cache TTL).",
            file=sys.stderr,
        )
    else:
        print(f"{key_id} was already revoked", file=sys.stderr)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="usage-meter", description="Usage metering service")
    commands = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")
    commands.add_parser("serve", help="run the HTTP API under uvicorn")
    commands.add_parser("migrate", help="apply pending schema migrations as the owner role")

    p = commands.add_parser("create-tenant", help="create a tenant and print its id")
    p.add_argument("name", metavar="NAME")

    p = commands.add_parser(
        "create-key", help="create an API key for a tenant and print it (shown only once)"
    )
    p.add_argument("--tenant", type=int, required=True, metavar="ID", help="tenant id")
    p.add_argument(
        "--scopes", required=True, metavar="SCOPES", help="comma-separated: ingest, read"
    )

    p = commands.add_parser("revoke-key", help="revoke an API key")
    p.add_argument("key_id", metavar="KEY_ID", help="the 12-character id after um_")

    commands.add_parser("worker", help="fold rollup deltas and keep event partitions in place")

    p = commands.add_parser(
        "verify-rollup",
        help="compare the rollup with raw events; exit 1 on any mismatch",
    )
    p.add_argument("--tenant", type=int, metavar="ID", help="only this tenant")
    p.add_argument("--from", dest="start", type=_hour, metavar="TIME", help="whole UTC hour")
    p.add_argument("--to", dest="end", type=_hour, metavar="TIME", help="whole UTC hour")

    p = commands.add_parser(
        "seed", help="load a large deterministic dataset with direct SQL (as the owner role)"
    )
    p.add_argument("--events", type=int, required=True, metavar="N", help="total events")
    p.add_argument("--months", type=int, required=True, metavar="M", help="months back from now")
    p.add_argument("--tenants", type=int, required=True, metavar="T", help="seed tenants")
    p.add_argument("--jobs", type=int, default=4, metavar="J", help="months loaded in parallel")
    p.add_argument(
        "--keys-out", type=Path, metavar="FILE", help="write an ingest+read key per tenant (JSON)"
    )
    p.add_argument(
        "--reset", action="store_true", help="replace existing seed tenants and their data"
    )

    args = parser.parse_args(argv)
    try:
        if args.command == "serve":
            return serve()
        if args.command == "migrate":
            return migrate()
        if args.command == "create-tenant":
            return create_tenant(args.name)
        if args.command == "create-key":
            return create_key(args.tenant, args.scopes)
        if args.command == "revoke-key":
            return revoke_key(args.key_id)
        if args.command == "worker":
            return worker()
        if args.command == "verify-rollup":
            return verify(args.tenant, args.start, args.end)
        if args.command == "seed":
            return seed(
                SeedOptions(
                    events=args.events,
                    months=args.months,
                    tenants=args.tenants,
                    jobs=args.jobs,
                    keys_out=args.keys_out,
                    reset=args.reset,
                )
            )
    except admin.AdminError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    parser.error(f"unknown command {args.command!r}")  # unreachable: argparse validates choices
